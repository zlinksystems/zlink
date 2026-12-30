import type {
  Type,
  ZLinkHandlerFilter,
  ZLinkHandlerFilterContext,
  ZLinkMessageContext
} from '../../contracts';
import type { ZLinkProviderResolver } from '../../contracts/Common/ZLinkProviderResolver';
import type {
  ZLinkRuntimeMessageFlowOutcome as ZLinkMessageFlowOutcome,
  ZLinkRuntimeMessageFlowResult
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import type {
  ZLinkDispatchErrorSurface,
  ZLinkDispatchMessageKind
} from '../../contracts/Dispatch/ZLinkDispatchOptions';
import type { ZLinkFrameworkRegistration } from '../configuration';
import {
  type ZLinkMessageFlowTracer,
  ZLinkRuntimeMetrics,
  createDiagnosticsContext,
  createMessageFlowModeCell,
  flowIfEnabled,
  type ZLinkDiagnosticsContext,
  type ZLinkMessageFlowModeCell
} from '../diagnostics';
import type { ZLinkRuntimeTaskErrorSink } from '../execution';
import { openTelemetryLease, type ZLinkTelemetryLease } from '../diagnostics/message-flow-delivery';
import { ZLinkDispatchErrorReporter } from './dispatch-error-reporter';
import { invokeZLinkHandlerFilters } from '../handlers';
import {
  runInHandlerInstanceScope,
  prepareHandlerInstance,
  handlerInstanceCleanup
} from '../handlers/handler-instance-scope';
import { handlerFilterScope } from './handler-filter-scope';
import type {
  ZLinkChannelRequestHandler,
  ZLinkChannelSendHandler,
  ZLinkRouteRuntimeRequestHandler,
  ZLinkRouteRuntimeSendHandler
} from './channel-dispatchers';

export interface ZLinkChannelOutboundTrace {
  readonly surface: ZLinkDispatchErrorSurface;
  readonly messageKind: ZLinkDispatchMessageKind;
  readonly channelName: string;
  readonly packetName: string | undefined;
  readonly correlationId: string | undefined;
  readonly result?: ZLinkRuntimeMessageFlowResult;
  readonly channelRouteKind?: 'route_mesh' | 'client_server';
  readonly serverRid?: string;
  readonly durationSeconds?: number;
  readonly topic?: string;
  readonly sourceRid?: string;
  readonly targetRid?: string;
}

export interface ZLinkChannelOutboundTracePoint {
  trace(trace: ZLinkChannelOutboundTrace): void;
}

export class ZLinkChannelDispatchServices {
  private readonly dispatchErrorReporters = new WeakMap<
    ZLinkRuntimeTaskErrorSink,
    ZLinkDispatchErrorReporter
  >();
  private messageFlowModeCellValue?: ZLinkMessageFlowModeCell;
  private diagnosticsContextValue?: ZLinkDiagnosticsContext;
  private readonly filterStop = new AbortController();
  private readonly filterSignals = new WeakMap<AbortSignal, AbortSignal>();
  private handlerFiltersValue?: readonly ZLinkHandlerFilter[];
  private outboundDispatchErrorsValue?: ZLinkDispatchErrorReporter;
  private readonly metricsValue: ZLinkRuntimeMetrics;

  constructor(
    private readonly registration: ZLinkFrameworkRegistration,
    private readonly providerResolver?: ZLinkProviderResolver,
    private readonly configuredMessageFlowModeCell?: ZLinkMessageFlowModeCell,
    private readonly telemetryLease: ZLinkTelemetryLease = openTelemetryLease()
  ) {
    this.metricsValue = new ZLinkRuntimeMetrics(registration.metrics?.meterProvider);
  }

  metrics(): ZLinkRuntimeMetrics {
    return this.metricsValue;
  }

  flowCreationEnabled(): boolean {
    return this.outboundFlow().flowCreationEnabled();
  }

  dispatchErrorReporter(errorSink: ZLinkRuntimeTaskErrorSink): ZLinkDispatchErrorReporter {
    const existing = this.dispatchErrorReporters.get(errorSink);
    if (existing !== undefined) {
      return existing;
    }
    const reporter = new ZLinkDispatchErrorReporter(this.diagnosticsContext(), this.metricsValue);
    this.dispatchErrorReporters.set(errorSink, reporter);
    return reporter;
  }

  /** The reporter of calls this process starts. Its flow also traces them. */
  outboundDispatchErrors(): ZLinkDispatchErrorReporter {
    this.outboundDispatchErrorsValue ??= new ZLinkDispatchErrorReporter(
      this.diagnosticsContext(),
      this.metricsValue
    );
    return this.outboundDispatchErrorsValue;
  }

  handlerFilters(): readonly ZLinkHandlerFilter[] {
    if (this.handlerFiltersValue !== undefined) {
      return this.handlerFiltersValue;
    }
    this.handlerFiltersValue =
      this.registration.filterTypes.length === 0
        ? []
        : [
            {
              invoke: (context, next, signal) =>
                this.invokeHandlerFilters(context, next, this.filterSignal(signal))
            }
          ];
    return this.handlerFiltersValue;
  }

  channelRequestHandler(handlerType: Type): ZLinkChannelRequestHandler {
    const activate =
      this.registration.filterTypes.length === 0
        ? prepareHandlerInstance(
            this.providerResolver,
            handlerType as Type<ZLinkChannelRequestHandler>
          )
        : undefined;
    if (activate !== undefined)
      return {
        handle: (payload, context) => this.invokeScopeFreeHandler(activate, payload, context)
      };
    return {
      handle: (payload, context) =>
        this.withHandlerScope(context, async (scope) => {
          const handler = await scope.resolve(handlerType as Type<ZLinkChannelRequestHandler>);
          return handler.handle(payload, context);
        })
    };
  }

  channelSendHandler(handlerType: Type): ZLinkChannelSendHandler {
    const activate =
      this.registration.filterTypes.length === 0
        ? prepareHandlerInstance(
            this.providerResolver,
            handlerType as Type<ZLinkChannelSendHandler>
          )
        : undefined;
    if (activate !== undefined)
      return {
        handle: (payload, context) => this.invokeScopeFreeHandler(activate, payload, context)
      };
    return {
      handle: (payload, context) =>
        this.withHandlerScope(context, async (scope) => {
          const handler = await scope.resolve(handlerType as Type<ZLinkChannelSendHandler>);
          await handler.handle(payload, context);
        })
    };
  }

  routeRequestHandler(handlerType: Type): ZLinkRouteRuntimeRequestHandler {
    const activate =
      this.registration.filterTypes.length === 0
        ? prepareHandlerInstance(
            this.providerResolver,
            handlerType as Type<ZLinkRouteRuntimeRequestHandler>
          )
        : undefined;
    if (activate !== undefined)
      return {
        handle: (payload, context) => this.invokeScopeFreeHandler(activate, payload, context)
      };
    return {
      handle: (payload, context) =>
        this.withHandlerScope(context, async (scope) => {
          const handler = await scope.resolve(handlerType as Type<ZLinkRouteRuntimeRequestHandler>);
          return handler.handle(payload, context);
        })
    };
  }

  routeSendHandler(handlerType: Type): ZLinkRouteRuntimeSendHandler {
    const activate =
      this.registration.filterTypes.length === 0
        ? prepareHandlerInstance(
            this.providerResolver,
            handlerType as Type<ZLinkRouteRuntimeSendHandler>
          )
        : undefined;
    if (activate !== undefined)
      return {
        handle: (payload, context) => this.invokeScopeFreeHandler(activate, payload, context)
      };
    return {
      handle: (payload, context) =>
        this.withHandlerScope(context, async (scope) => {
          const handler = await scope.resolve(handlerType as Type<ZLinkRouteRuntimeSendHandler>);
          await handler.handle(payload, context);
        })
    };
  }

  private invokeScopeFreeHandler<TContext extends ZLinkMessageContext, TResult>(
    activate: () => { handle(payload: unknown, context: TContext): TResult | Promise<TResult> },
    payload: unknown,
    context: TContext
  ): TResult | Promise<TResult> {
    const handler = activate();
    const cleanup = handlerInstanceCleanup(handler);
    if (cleanup === undefined) return handler.handle(payload, context);
    let result: TResult | Promise<TResult>;
    try {
      result = handler.handle(payload, context);
    } catch (error) {
      const disposed = cleanup.call(handler);
      return Promise.resolve(disposed).then(() => {
        throw error;
      });
    }
    return Promise.resolve(result).finally(() => cleanup.call(handler));
  }

  cancelHandlers(): void {
    this.filterStop.abort();
  }

  // The receive task and its reply path outlive the application deadline.
  // Share one combined signal across all filters using the same task signal.
  private filterSignal(source?: AbortSignal): AbortSignal {
    if (source === undefined) return this.filterStop.signal;
    let signal = this.filterSignals.get(source);
    if (signal === undefined) {
      signal = AbortSignal.any([source, this.filterStop.signal]);
      this.filterSignals.set(source, signal);
    }
    return signal;
  }

  private async invokeHandlerFilters(
    context: ZLinkHandlerFilterContext,
    next: () => Promise<void>,
    signal?: AbortSignal
  ): Promise<void> {
    const scoped = handlerFilterScope(this.providerResolver);
    if (scoped !== undefined) {
      await scoped(context, async (resolver) => {
        await invokeZLinkHandlerFilters(
          await Promise.all(
            this.registration.filterTypes.map((filterType) => resolver.resolve(filterType))
          ),
          context,
          next,
          signal
        );
      });
      return;
    }
    await this.withHandlerScope(context, async (scope) => {
      await invokeZLinkHandlerFilters(
        await Promise.all(
          this.registration.filterTypes.map((filterType) => scope.resolve(filterType))
        ),
        context,
        next,
        signal
      );
    });
  }

  private withHandlerScope<T>(
    context: ZLinkMessageContext,
    callback: Parameters<typeof runInHandlerInstanceScope<T>>[2]
  ): Promise<T> {
    return runInHandlerInstanceScope(this.providerResolver, context, callback);
  }

  beginOutbound(
    outcome: ZLinkMessageFlowOutcome,
    result?: ZLinkRuntimeMessageFlowResult
  ): ZLinkChannelOutboundTracePoint | undefined {
    const flow = flowIfEnabled(this.outboundFlow(), outcome, result);
    if (flow === undefined) return undefined;
    return {
      trace: (event) =>
        flow.trace({
          outcome,
          surface: event.surface,
          messageKind: event.messageKind,
          channelName: event.channelName,
          packetName: event.packetName,
          correlationId: event.correlationId,
          result: event.result,
          channelRouteKind: event.channelRouteKind,
          serverRid: event.serverRid,
          durationSeconds: event.durationSeconds,
          topic: event.topic,
          sourceRid: event.sourceRid,
          targetRid: event.targetRid
        })
    };
  }

  private messageFlowModeCell(): ZLinkMessageFlowModeCell {
    this.messageFlowModeCellValue ??=
      this.configuredMessageFlowModeCell ?? createMessageFlowModeCell(this.registration.dispatch);
    return this.messageFlowModeCellValue;
  }

  private diagnosticsContext(): ZLinkDiagnosticsContext {
    this.diagnosticsContextValue ??= createDiagnosticsContext(
      this.registration.dispatch,
      this.providerResolver,
      this.messageFlowModeCell(),
      this.telemetryLease
    );
    return this.diagnosticsContextValue;
  }

  private outboundFlow(): ZLinkMessageFlowTracer {
    return this.outboundDispatchErrors().flow;
  }
}
