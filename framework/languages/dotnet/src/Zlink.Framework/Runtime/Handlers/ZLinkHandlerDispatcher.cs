using Microsoft.Extensions.DependencyInjection;

namespace Zlink.Framework.Runtime.Handlers;

internal sealed class ZLinkHandlerDispatcher(
    IServiceScopeFactory scopeFactory,
    ZLinkFrameworkRegistration registration,
    ZLinkDispatchErrorReporter? channelDispatchErrors = null,
    IServiceProvider? rootServices = null,
    IReadOnlyCollection<ServiceDescriptor>? serviceDescriptors = null
)
{
    // Every scope of this factory shares one DI service catalog, so the
    // dispatcher looks the catalog up once and each dispatch reads the handler
    // factory from it (spec 08 §4.3, construction decided before dispatch).
    private static readonly object HandlerNotInvoked = new();
    private ZLinkScopedHandlerInstanceOwner.DispatchCatalog? _catalog;
    private readonly ZLinkDispatchErrorReporter _channelDispatchErrors =
        channelDispatchErrors ?? new ZLinkDispatchErrorReporter(registration.DispatchOptions);

    public ValueTask<ZLinkHandlerDispatchResult> DispatchAsync(
        ZLinkHandlerEndpointDescriptor endpoint,
        object? message,
        IZLinkMessageContext context,
        ZLinkHandlerDispatchKind dispatchKind,
        CancellationToken cancellationToken,
        string? serverRid = null
    )
    {
        return DispatchCoreAsync(
            endpoint.DeclaringType,
            endpoint.Invoker,
            endpoint.DirectInvoker,
            endpoint.ArgumentPlan,
            message,
            context,
            dispatchKind,
            cancellationToken,
            serverRid: serverRid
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
            directInvoker: null,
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
        ZLinkHandlerDirectInvoker? directInvoker,
        IReadOnlyList<ZLinkHandlerArgumentKind> argumentPlan,
        object? message,
        IZLinkMessageContext context,
        ZLinkHandlerDispatchKind dispatchKind,
        CancellationToken cancellationToken,
        Action? handlerStarted = null,
        string? serverRid = null
    ) =>
        registration.Filters.Count == 0
            ? InvokeUnfilteredAsync(
                handlerType,
                invoker,
                directInvoker,
                argumentPlan,
                message,
                context,
                dispatchKind,
                cancellationToken,
                handlerStarted,
                serverRid
            )
            : InvokeFilteredAsync(
                handlerType,
                invoker,
                directInvoker,
                argumentPlan,
                message,
                context,
                dispatchKind,
                cancellationToken,
                handlerStarted,
                serverRid
            );

    private ValueTask<ZLinkHandlerDispatchResult> InvokeUnfilteredAsync(
        Type handlerType,
        ZLinkHandlerMethodInvoker invoker,
        ZLinkHandlerDirectInvoker? directInvoker,
        IReadOnlyList<ZLinkHandlerArgumentKind> argumentPlan,
        object? message,
        IZLinkMessageContext context,
        ZLinkHandlerDispatchKind dispatchKind,
        CancellationToken cancellationToken,
        Action? handlerStarted = null,
        string? serverRid = null
    )
    {
        if (rootServices is not null)
        {
            var catalog = GetOrCreateCatalog(rootServices);
            var activation = catalog.GetActivation(handlerType);
            if (!activation.RequiresScope)
            {
                return activation.IsDisposable
                    ? InvokeNoScopeDisposableAsync(
                        activation,
                        invoker,
                        directInvoker,
                        argumentPlan,
                        message,
                        context,
                        dispatchKind,
                        cancellationToken,
                        handlerStarted,
                        serverRid
                    )
                    : InvokeNoScopeNonDisposable(
                        activation,
                        invoker,
                        directInvoker,
                        argumentPlan,
                        message,
                        context,
                        dispatchKind,
                        cancellationToken,
                        handlerStarted,
                        serverRid
                    );
            }
        }

        return InvokeWithScopeAsync(
            handlerType,
            invoker,
            directInvoker,
            argumentPlan,
            message,
            context,
            dispatchKind,
            cancellationToken,
            handlerStarted,
            serverRid
        );
    }

    private ValueTask<ZLinkHandlerDispatchResult> InvokeNoScopeNonDisposable(
        ZLinkScopedHandlerInstanceOwner.DispatchActivation activation,
        ZLinkHandlerMethodInvoker invoker,
        ZLinkHandlerDirectInvoker? directInvoker,
        IReadOnlyList<ZLinkHandlerArgumentKind> argumentPlan,
        object? message,
        IZLinkMessageContext context,
        ZLinkHandlerDispatchKind dispatchKind,
        CancellationToken cancellationToken,
        Action? handlerStarted,
        string? serverRid
    )
    {
        try
        {
            var handler = activation.CreateWithoutScope();
            TraceDispatchedIfEnabled(context, dispatchKind, serverRid);
            handlerStarted?.Invoke();
            var invocation = InvokeHandler(
                handler,
                invoker,
                directInvoker,
                argumentPlan,
                message,
                context,
                cancellationToken
            );
            if (invocation.IsCompletedSuccessfully)
                return new ValueTask<ZLinkHandlerDispatchResult>(
                    new ZLinkHandlerDispatchResult(true, invocation.Result)
                );
            return AwaitDispatchResultAsync(invocation);
        }
        catch (Exception exception)
        {
            return ValueTask.FromException<ZLinkHandlerDispatchResult>(exception);
        }
    }

    private async ValueTask<ZLinkHandlerDispatchResult> InvokeNoScopeDisposableAsync(
        ZLinkScopedHandlerInstanceOwner.DispatchActivation activation,
        ZLinkHandlerMethodInvoker invoker,
        ZLinkHandlerDirectInvoker? directInvoker,
        IReadOnlyList<ZLinkHandlerArgumentKind> argumentPlan,
        object? message,
        IZLinkMessageContext context,
        ZLinkHandlerDispatchKind dispatchKind,
        CancellationToken cancellationToken,
        Action? handlerStarted,
        string? serverRid
    )
    {
        var handler = activation.CreateWithoutScope();
        try
        {
            TraceDispatchedIfEnabled(context, dispatchKind, serverRid);
            handlerStarted?.Invoke();
            var result = await InvokeHandler(
                    handler,
                    invoker,
                    directInvoker,
                    argumentPlan,
                    message,
                    context,
                    cancellationToken
                )
                .ConfigureAwait(false);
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

    private async ValueTask<ZLinkHandlerDispatchResult> InvokeWithScopeAsync(
        Type handlerType,
        ZLinkHandlerMethodInvoker invoker,
        ZLinkHandlerDirectInvoker? directInvoker,
        IReadOnlyList<ZLinkHandlerArgumentKind> argumentPlan,
        object? message,
        IZLinkMessageContext context,
        ZLinkHandlerDispatchKind dispatchKind,
        CancellationToken cancellationToken,
        Action? handlerStarted,
        string? serverRid
    )
    {
        await using var scope = scopeFactory.CreateAsyncScope();
        var services = scope.ServiceProvider;
        var catalog = GetOrCreateCatalog(services);
        var handler = catalog.Create(services, handlerType);
        try
        {
            TraceDispatchedIfEnabled(context, dispatchKind, serverRid);
            handlerStarted?.Invoke();
            var result = await InvokeHandler(
                    handler,
                    invoker,
                    directInvoker,
                    argumentPlan,
                    message,
                    context,
                    cancellationToken
                )
                .ConfigureAwait(false);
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
        ZLinkHandlerDirectInvoker? directInvoker,
        IReadOnlyList<ZLinkHandlerArgumentKind> argumentPlan,
        object? message,
        IZLinkMessageContext context,
        ZLinkHandlerDispatchKind dispatchKind,
        CancellationToken cancellationToken,
        Action? handlerStarted = null,
        string? serverRid = null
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
                TraceDispatchedIfEnabled(
                    filterContext.Message,
                    filterContext.DispatchKind,
                    serverRid
                );
                handlerStarted?.Invoke();
                result = await InvokeHandler(
                        handler,
                        invoker,
                        directInvoker,
                        argumentPlan,
                        message,
                        filterContext.Message,
                        ct
                    )
                    .ConfigureAwait(false);
            },
            cancellationToken
        );
        await pipeline().ConfigureAwait(false);
        return ReferenceEquals(result, HandlerNotInvoked)
            ? new ZLinkHandlerDispatchResult(false, null)
            : new ZLinkHandlerDispatchResult(true, result);
    }

    private ZLinkScopedHandlerInstanceOwner.DispatchCatalog GetOrCreateCatalog(
        IServiceProvider services
    ) =>
        Volatile.Read(ref _catalog)
        ?? Interlocked.CompareExchange(
            ref _catalog,
            new(rootServices ?? services, rootServices, serviceDescriptors),
            null
        )
        ?? _catalog!;

    private void TraceDispatchedIfEnabled(
        IZLinkMessageContext context,
        ZLinkHandlerDispatchKind dispatchKind,
        string? serverRid
    )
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
    }

    private static ValueTask<object?> InvokeHandler(
        object handler,
        ZLinkHandlerMethodInvoker invoker,
        ZLinkHandlerDirectInvoker? directInvoker,
        IReadOnlyList<ZLinkHandlerArgumentKind> argumentPlan,
        object? message,
        IZLinkMessageContext context,
        CancellationToken cancellationToken
    ) =>
        directInvoker is not null
            ? ZLinkHandlerInvocationEngine.InvokeAsync(
                handler,
                directInvoker,
                message,
                context,
                cancellationToken
            )
            : ZLinkHandlerInvocationEngine.InvokeAsync(
                handler,
                invoker,
                argumentPlan,
                message,
                context,
                cancellationToken
            );

    private static async ValueTask<ZLinkHandlerDispatchResult> AwaitDispatchResultAsync(
        ValueTask<object?> invocation
    ) => new(true, await invocation.ConfigureAwait(false));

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
