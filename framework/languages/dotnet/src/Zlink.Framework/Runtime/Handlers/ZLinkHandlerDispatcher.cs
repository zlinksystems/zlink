using Microsoft.Extensions.DependencyInjection;

namespace Zlink.Framework.Runtime.Handlers;

internal sealed class ZLinkHandlerDispatcher(
    IServiceScopeFactory scopeFactory,
    ZLinkFrameworkRegistration registration,
    ZLinkDispatchErrorReporter? channelDispatchErrors = null
)
{
    // Every scope of this factory shares one DI service catalog, so the
    // dispatcher looks the catalog up once and each dispatch reads the handler
    // factory from it (spec 08 §4.3, construction decided before dispatch).
    private static readonly object HandlerNotInvoked = new();
    private ZLinkScopedHandlerInstanceOwner.DispatchCatalog? _catalog;
    private readonly ZLinkDispatchErrorReporter _channelDispatchErrors =
        channelDispatchErrors ?? new ZLinkDispatchErrorReporter(registration.DispatchOptions);

    internal bool HasFilters => registration.Filters.Count > 0;

    public ValueTask<ZLinkHandlerDispatchResult> DispatchAsync(
        ZLinkHandlerEndpointDescriptor endpoint,
        object? message,
        IZLinkMessageContext context,
        ZLinkHandlerDispatchKind dispatchKind,
        CancellationToken cancellationToken,
        string? serverRid = null,
        ZLinkApplicationJobQueueLease? admission = null
    )
    {
        return DispatchCoreAsync(
            endpoint.DeclaringType,
            endpoint.Invoker,
            endpoint.TypedInvoker,
            endpoint.ArgumentPlan,
            message,
            context,
            dispatchKind,
            cancellationToken,
            serverRid: serverRid,
            admission: admission
        );
    }

    public ValueTask<ZLinkHandlerDispatchResult> DispatchRouteAsync(
        ZLinkRouteHandlerDescriptor descriptor,
        object? message,
        ZLinkRouteMessageContext context,
        ZLinkHandlerDispatchKind dispatchKind,
        CancellationToken cancellationToken,
        Action? handlerStarted = null
    )
    {
        return DispatchCoreAsync(
            descriptor.HandlerType,
            descriptor.Invoker,
            descriptor.TypedInvoker,
            ZLinkHandlerContractDescriptorSupport.HandleAsyncArgumentPlan,
            message,
            context,
            dispatchKind,
            cancellationToken,
            handlerStarted
        );
    }

    private ValueTask<ZLinkHandlerDispatchResult> DispatchCoreAsync(
        Type handlerType,
        ZLinkHandlerMethodInvoker invoker,
        ZLinkChannelHandlerInvoker? typedInvoker,
        IReadOnlyList<ZLinkHandlerArgumentKind> argumentPlan,
        object? message,
        IZLinkMessageContext context,
        ZLinkHandlerDispatchKind dispatchKind,
        CancellationToken cancellationToken,
        Action? handlerStarted = null,
        string? serverRid = null,
        ZLinkApplicationJobQueueLease? admission = null
    ) =>
        registration.Filters.Count == 0
            ? InvokeUnfilteredAsync(
                handlerType,
                invoker,
                typedInvoker,
                argumentPlan,
                message,
                context,
                dispatchKind,
                cancellationToken,
                handlerStarted,
                serverRid,
                admission
            )
            : InvokeFilteredAsync(
                handlerType,
                invoker,
                typedInvoker,
                argumentPlan,
                message,
                context,
                dispatchKind,
                cancellationToken,
                handlerStarted,
                serverRid,
                admission
            );

    private async ValueTask<ZLinkHandlerDispatchResult> InvokeUnfilteredAsync(
        Type handlerType,
        ZLinkHandlerMethodInvoker invoker,
        ZLinkChannelHandlerInvoker? typedInvoker,
        IReadOnlyList<ZLinkHandlerArgumentKind> argumentPlan,
        object? message,
        IZLinkMessageContext context,
        ZLinkHandlerDispatchKind dispatchKind,
        CancellationToken cancellationToken,
        Action? handlerStarted = null,
        string? serverRid = null,
        ZLinkApplicationJobQueueLease? admission = null
    )
    {
        await using var scope = scopeFactory.CreateAsyncScope();
        var services = scope.ServiceProvider;
        var catalog =
            Volatile.Read(ref _catalog)
            ?? Interlocked.CompareExchange(ref _catalog, new(services), null)
            ?? _catalog!;
        var handler = catalog.Create(services, handlerType);
        try
        {
            if (
                dispatchKind
                    is ZLinkHandlerDispatchKind.ChannelRequest
                        or ZLinkHandlerDispatchKind.ChannelSend
                && _channelDispatchErrors.Flow.Enabled(ZLinkMessageFlowOutcome.Dispatched)
            )
            {
                new ZLinkDispatchFlowScope(
                    context is ZLinkRouteMessageContext
                        ? ZLinkDispatchErrorSurface.RouteMeshChannel
                        : ZLinkDispatchErrorSurface.Channel,
                    _channelDispatchErrors.Flow.CaptureEnabled,
                    dispatchKind == ZLinkHandlerDispatchKind.ChannelRequest
                        ? ZLinkDispatchMessageKind.Request
                        : ZLinkDispatchMessageKind.Send,
                    context.PacketName,
                    context.ChannelName,
                    context.ContentType,
                    context.CorrelationId,
                    serverRid: serverRid
                ).Trace(_channelDispatchErrors, ZLinkMessageFlowOutcome.Dispatched);
            }
            handlerStarted?.Invoke();
            var result = await (
                typedInvoker is not null
                    ? ZLinkHandlerInvocationEngine.InvokeAsync(
                        handler,
                        typedInvoker,
                        message,
                        context,
                        cancellationToken,
                        admission
                    )
                    : ZLinkHandlerInvocationEngine.InvokeAsync(
                        handler,
                        invoker,
                        argumentPlan,
                        message,
                        context,
                        cancellationToken,
                        admission
                    )
            ).ConfigureAwait(false);
            return new ZLinkHandlerDispatchResult(true, result);
        }
        finally
        {
            if (handler is IAsyncDisposable asyncDisposable)
                await asyncDisposable.DisposeAsync().ConfigureAwait(false);
            else if (handler is IDisposable disposable)
                disposable.Dispose();
        }
    }

    private async ValueTask<ZLinkHandlerDispatchResult> InvokeFilteredAsync(
        Type handlerType,
        ZLinkHandlerMethodInvoker invoker,
        ZLinkChannelHandlerInvoker? typedInvoker,
        IReadOnlyList<ZLinkHandlerArgumentKind> argumentPlan,
        object? message,
        IZLinkMessageContext context,
        ZLinkHandlerDispatchKind dispatchKind,
        CancellationToken cancellationToken,
        Action? handlerStarted = null,
        string? serverRid = null,
        ZLinkApplicationJobQueueLease? admission = null
    )
    {
        await using var scope = scopeFactory.CreateAsyncScope();
        await using var instances = new ZLinkScopedHandlerInstanceOwner(scope.ServiceProvider);

        object? result = HandlerNotInvoked;
        var filterContext = new ZLinkHandlerFilterContext(context, dispatchKind);
        var pipeline = BuildPipeline(
            filterContext,
            instances,
            async ct =>
            {
                result = null;
                var handler = instances.Resolve(handlerType);
                if (
                    filterContext.DispatchKind
                        is ZLinkHandlerDispatchKind.ChannelRequest
                            or ZLinkHandlerDispatchKind.ChannelSend
                    && _channelDispatchErrors.Flow.Enabled(ZLinkMessageFlowOutcome.Dispatched)
                )
                {
                    new ZLinkDispatchFlowScope(
                        filterContext.Message is ZLinkRouteMessageContext
                            ? ZLinkDispatchErrorSurface.RouteMeshChannel
                            : ZLinkDispatchErrorSurface.Channel,
                        _channelDispatchErrors.Flow.CaptureEnabled,
                        filterContext.DispatchKind == ZLinkHandlerDispatchKind.ChannelRequest
                            ? ZLinkDispatchMessageKind.Request
                            : ZLinkDispatchMessageKind.Send,
                        filterContext.PacketName,
                        filterContext.ChannelName,
                        filterContext.ContentType,
                        filterContext.CorrelationId,
                        serverRid: serverRid
                    ).Trace(_channelDispatchErrors, ZLinkMessageFlowOutcome.Dispatched);
                }
                handlerStarted?.Invoke();
                result = await (
                    typedInvoker is not null
                        ? ZLinkHandlerInvocationEngine.InvokeAsync(
                            handler,
                            typedInvoker,
                            message,
                            filterContext.Message,
                            ct,
                            admission
                        )
                        : ZLinkHandlerInvocationEngine.InvokeAsync(
                            handler,
                            invoker,
                            argumentPlan,
                            message,
                            filterContext.Message,
                            ct,
                            admission
                        )
                ).ConfigureAwait(false);
            },
            cancellationToken
        );
        await pipeline().ConfigureAwait(false);
        return ReferenceEquals(result, HandlerNotInvoked)
            ? new ZLinkHandlerDispatchResult(false, null)
            : new ZLinkHandlerDispatchResult(true, result);
    }

    private ZLinkHandlerFilterNext BuildPipeline(
        IZLinkHandlerFilterContext context,
        ZLinkScopedHandlerInstanceOwner instances,
        Func<CancellationToken, ValueTask> invokeHandler,
        CancellationToken cancellationToken
    )
    {
        ZLinkHandlerFilterNext pipeline = () => invokeHandler(cancellationToken);

        for (var index = registration.Filters.Count - 1; index >= 0; index--)
        {
            var next = InvokeAtMostOnce(pipeline);
            var filterType = registration.Filters[index];
            pipeline = async () =>
            {
                var filter = (IZLinkHandlerFilter)instances.Resolve(filterType);
                await filter.InvokeAsync(context, next, cancellationToken).ConfigureAwait(false);
            };
        }

        return pipeline;
    }

    private static ZLinkHandlerFilterNext InvokeAtMostOnce(ZLinkHandlerFilterNext next)
    {
        var invoked = 0;
        return () =>
        {
            if (Interlocked.Exchange(ref invoked, 1) == 0)
                return next();

            return ValueTask.FromException(
                new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InvalidOperation,
                    "A handler filter cannot invoke next more than once."
                )
            );
        };
    }
}

internal readonly record struct ZLinkHandlerDispatchResult(bool HandlerInvoked, object? Value);
