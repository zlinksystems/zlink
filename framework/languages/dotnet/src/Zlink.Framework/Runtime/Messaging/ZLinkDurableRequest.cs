namespace Zlink.Framework.Runtime.Messaging;

// Logical request admission is shared by application and lifecycle requests.
internal static class ZLinkDurableRequest
{
    private static readonly Task CancellationOnly = new TaskCompletionSource().Task;

    internal static async ValueTask<TReply> RequestAsync<TReply>(
        IReadOnlyList<Message> wire,
        long startTimestamp,
        TimeSpan timeout,
        Func<IReadOnlyList<Message>, TimeSpan, CancellationToken, ValueTask<TReply>> submit,
        CancellationToken cancellationToken,
        Func<ZLinkPeerRouteObservation> observeRoute,
        TimeProvider? timeProvider = null,
        Task? terminal = null,
        Func<CancellationToken>? getOutboundDrainingToken = null
    )
    {
        var physical = await AdmitAsync(
                wire,
                startTimestamp,
                timeout,
                submit,
                cancellationToken,
                observeRoute,
                timeProvider,
                terminal,
                getOutboundDrainingToken
            )
            .ConfigureAwait(false);
        return await physical.ConfigureAwait(false);
    }

    internal static async ValueTask<TReply> AdmitAsync<TReply>(
        IReadOnlyList<Message> wire,
        long startTimestamp,
        TimeSpan timeout,
        Func<IReadOnlyList<Message>, TimeSpan, CancellationToken, TReply> submit,
        CancellationToken cancellationToken,
        Func<ZLinkPeerRouteObservation> observeRoute,
        TimeProvider? timeProvider = null,
        Task? terminal = null,
        Func<CancellationToken>? getOutboundDrainingToken = null
    )
    {
        var transferred = false;
        try
        {
            timeProvider ??= TimeProvider.System;
            ConnectionAttempt? baseline = null;
            ZLinkMeshPeerExpectation? baselineExpectation = null;
            var waiting = false;
            string? endpoint = null;
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var remaining = timeout - timeProvider.GetElapsedTime(startTimestamp);
                if (remaining <= TimeSpan.Zero)
                {
                    // The entry's owner confirms expiration. A consumed stage budget
                    // prevents another submit but does not independently take terminal authority.
                    if (terminal is not null)
                    {
                        await terminal.ConfigureAwait(false);
                        // Only the original entry can settle the caller; stop this producer.
                        throw new OperationCanceledException(cancellationToken);
                    }
                    else if (cancellationToken.CanBeCanceled)
                        await CancellationOnly.WaitAsync(cancellationToken).ConfigureAwait(false);
                    throw Exhausted();
                }
                var route = observeRoute();
                var attempt = route.Attempt;
                // Ready observations do not scan attempts. Only an already waiting
                // request needs the retained endpoint's failure history after recovery.
                if (waiting && route.ReadyGeneration != 0 && route.Attempts is not null)
                {
                    attempt = null;
                    foreach (var row in route.Attempts)
                        if (string.Equals(row.Endpoint, endpoint, StringComparison.Ordinal))
                        {
                            attempt = row;
                            break;
                        }
                }
                // Compare retained failure tokens before accepting a recovered route.
                if (waiting)
                {
                    if (baselineExpectation is { } expected && route.Expectation != expected)
                        throw new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected);
                    if (baseline is { } previous)
                    {
                        if (
                            attempt is not { } current
                            || current.IntentId != previous.IntentId
                            || current.LastFailureId != previous.LastFailureId
                        )
                            throw new ZlinkSubmitException(
                                ZlinkSubmitException.ErrorCode.NotConnected
                            );
                    }
                    else if (attempt is { LastFailureId: not 0 })
                        throw new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected);
                }
                if (route.ReadyGeneration == 0)
                {
                    if (
                        route.SelectedGeneration == 0
                        && route.Attempt is { State: ConnectionAttemptState.AttemptFailed }
                    )
                        throw new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected);
                    baseline ??= attempt;
                    baselineExpectation ??= route.Expectation;
                    endpoint ??= route.Endpoint ?? attempt?.Endpoint;
                    waiting = true;
                    var outboundDrainingToken = getOutboundDrainingToken?.Invoke() ?? default;
                    if (outboundDrainingToken.IsCancellationRequested)
                        throw CreateOutboundDrainingFailure();
                    try
                    {
                        var wait = route.Changed.WaitAsync(cancellationToken);
                        if (terminal is null && !outboundDrainingToken.CanBeCanceled)
                            await wait.ConfigureAwait(false);
                        else
                        {
                            var draining = new TaskCompletionSource(
                                TaskCreationOptions.RunContinuationsAsynchronously
                            );
                            using var drainRegistration = outboundDrainingToken.Register(
                                static state => ((TaskCompletionSource)state!).TrySetResult(),
                                draining
                            );
                            var ready = terminal is null
                                ? await Task.WhenAny(wait, draining.Task).ConfigureAwait(false)
                                : await Task.WhenAny(wait, terminal, draining.Task)
                                    .ConfigureAwait(false);
                            if (terminal is not null && ReferenceEquals(ready, terminal))
                            {
                                await terminal.ConfigureAwait(false);
                                throw new OperationCanceledException(cancellationToken);
                            }
                            if (ReferenceEquals(ready, wait))
                                await wait.ConfigureAwait(false);
                        }
                    }
                    catch (OperationCanceledException)
                    {
                        await Task.CompletedTask.ConfigureAwait(
                            ConfigureAwaitOptions.ForceYielding
                        );
                        throw;
                    }
                    continue;
                }
                // The submit callback owns the list even when it throws synchronously.
                transferred = true;
                return submit(wire, remaining, cancellationToken);
            }
        }
        finally
        {
            if (!transferred)
                ZLinkMessageParts.DisposeAll(wire);
        }
    }

    internal static bool CanReplay(Exception error, out bool admitted)
    {
        if (error is ZLinkFrameworkException { InnerException: { } cause })
            error = cause;
        admitted = error is ZlinkRequestException;
        return error
            is ZlinkRequestException
                {
                    Result: ZlinkRequestException.ErrorCode.NotConnected
                        or ZlinkRequestException.ErrorCode.TimedOut
                }
                or ZlinkSubmitException
                {
                    Result: ZlinkSubmitException.ErrorCode.NotConnected
                        or ZlinkSubmitException.ErrorCode.NotFound
                        or ZlinkSubmitException.ErrorCode.NotAdmitted
                };
    }

    private static ZLinkFrameworkException Exhausted() =>
        new(
            ZLinkFrameworkErrorKind.DeadlineExceeded,
            "Request deadline elapsed before binding submission.",
            ZLinkRetryAdvice.RetryAfterBackoff
        );

    private static ZLinkFrameworkException CreateOutboundDrainingFailure() =>
        new(
            ZLinkFrameworkErrorKind.ShuttingDown,
            "The host is draining and the request is waiting for a route to become ready.",
            ZLinkRetryAdvice.DoNotRetry
        );
}

// MeshNode owns the selected identity and readiness; waiting callers use its topology edge.
internal readonly record struct ZLinkPeerRouteObservation(
    ulong SelectedGeneration,
    ulong ReadyGeneration,
    Task Changed,
    ConnectionAttempt? Attempt = null,
    string? Endpoint = null,
    IReadOnlyList<ConnectionAttempt>? Attempts = null,
    ZLinkMeshPeerExpectation? Expectation = null
);
