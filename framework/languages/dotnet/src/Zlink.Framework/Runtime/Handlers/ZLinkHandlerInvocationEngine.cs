namespace Zlink.Framework.Runtime.Handlers;

internal static class ZLinkHandlerInvocationEngine
{
    private static readonly object UncancelableToken = CancellationToken.None;

    public static ValueTask<object?> InvokeAsync(
        object handler,
        ZLinkHandlerMethodInvoker invoker,
        IReadOnlyList<ZLinkHandlerArgumentKind> argumentPlan,
        object? message,
        IZLinkMessageContext context,
        CancellationToken cancellationToken
    )
    {
        object? arg0 = null;
        object? arg1 = null;
        object? arg2 = null;
        object? arg3 = null;
        object? arg4 = null;
        for (var i = 0; i < argumentPlan.Count; i++)
        {
            if (i >= 5)
                throw new InvalidOperationException(
                    "Handler methods support at most five arguments."
                );

            var value = argumentPlan[i] switch
            {
                ZLinkHandlerArgumentKind.Message => message,
                ZLinkHandlerArgumentKind.Context => context,
                ZLinkHandlerArgumentKind.CancellationToken => cancellationToken.CanBeCanceled
                    ? cancellationToken
                    : UncancelableToken,
                _ => null,
            };

            switch (i)
            {
                case 0:
                    arg0 = value;
                    break;
                case 1:
                    arg1 = value;
                    break;
                case 2:
                    arg2 = value;
                    break;
                case 3:
                    arg3 = value;
                    break;
                case 4:
                    arg4 = value;
                    break;
            }
        }

        var release = ZLinkApplicationJobQueueInvocation.ReleaseForHandlerStartAsync();
        if (!release.IsCompletedSuccessfully)
            return InvokeAfterReleaseAsync(release, handler, invoker, arg0, arg1, arg2, arg3, arg4);

        return invoker(handler, arg0, arg1, arg2, arg3, arg4);
    }

    public static ValueTask<object?> InvokeAsync(
        object handler,
        ZLinkHandlerDirectInvoker invoker,
        object? message,
        IZLinkMessageContext context,
        CancellationToken cancellationToken
    )
    {
        var release = ZLinkApplicationJobQueueInvocation.ReleaseForHandlerStartAsync();
        if (!release.IsCompletedSuccessfully)
            return InvokeAfterReleaseAsync(
                release,
                handler,
                invoker,
                message,
                context,
                cancellationToken
            );

        return invoker(handler, message, context, cancellationToken);
    }

    public static ValueTask<object?> InvokeAsync(
        object handler,
        ZLinkHandlerMethodInvoker invoker,
        object? arg0 = null,
        object? arg1 = null,
        object? arg2 = null,
        object? arg3 = null,
        object? arg4 = null
    )
    {
        var release = ZLinkApplicationJobQueueInvocation.ReleaseForHandlerStartAsync();
        if (!release.IsCompletedSuccessfully)
            return InvokeAfterReleaseAsync(release, handler, invoker, arg0, arg1, arg2, arg3, arg4);

        return invoker(handler, arg0, arg1, arg2, arg3, arg4);
    }

    private static async ValueTask<object?> InvokeAfterReleaseAsync(
        ValueTask release,
        object handler,
        ZLinkHandlerDirectInvoker invoker,
        object? message,
        IZLinkMessageContext context,
        CancellationToken cancellationToken
    )
    {
        await release.ConfigureAwait(false);
        return await invoker(handler, message, context, cancellationToken).ConfigureAwait(false);
    }

    private static async ValueTask<object?> InvokeAfterReleaseAsync(
        ValueTask release,
        object handler,
        ZLinkHandlerMethodInvoker invoker,
        object? arg0,
        object? arg1,
        object? arg2,
        object? arg3,
        object? arg4
    )
    {
        await release.ConfigureAwait(false);
        return await invoker(handler, arg0, arg1, arg2, arg3, arg4).ConfigureAwait(false);
    }
}
