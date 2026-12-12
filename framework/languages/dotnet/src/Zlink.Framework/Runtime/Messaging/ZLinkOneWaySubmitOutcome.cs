namespace Zlink.Framework.Runtime.Messaging;

internal enum ZLinkOneWaySubmitStatus
{
    Submitted = 0,
    Backpressured = 1,
    TargetNotFound = 3,
    RouteNotConnected = 4,
    Shutdown = 5,
}

internal readonly record struct ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus Status);

internal static class ZLinkOneWaySubmitOutcome
{
    // Async throws immediate failures. Ok already owns a local queue slot;
    // only Backpressured needs the binding's retained-payload admission task.
    public static Task EnsureAcceptedAsync(this SendSubmission submission) =>
        ZLinkBindingSubmissionOutcome.RequiresAdmission(submission.Result)
            ? AwaitAdmissionAsync(submission.Admitted)
            : Task.CompletedTask;

    private static async Task AwaitAdmissionAsync(Task admitted)
    {
        try
        {
            await admitted.ConfigureAwait(false);
        }
        catch (ZlinkSubmitException error)
        {
            throw ZLinkSubmitFailureMapper.CreateException(
                error,
                "One-way send",
                completionFailure: true
            );
        }
        catch (ObjectDisposedException error)
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ShuttingDown,
                "One-way send socket was closed.",
                innerException: error
            );
        }
    }

    public static async ValueTask EnsureAcceptedAsync(
        this ValueTask<ZLinkOneWaySubmitResult> pending,
        string operationName,
        ZLinkFrameworkErrorKind targetNotFoundKind = ZLinkFrameworkErrorKind.NotFound
    )
    {
        var result = await pending.ConfigureAwait(false);
        EnsureAccepted(result, operationName, targetNotFoundKind);
    }

    public static void EnsureAccepted(
        ZLinkOneWaySubmitResult result,
        string operationName,
        ZLinkFrameworkErrorKind targetNotFoundKind = ZLinkFrameworkErrorKind.NotFound
    )
    {
        switch (result.Status)
        {
            case ZLinkOneWaySubmitStatus.Submitted:
                return;
            case ZLinkOneWaySubmitStatus.Backpressured:
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"{operationName} has no admission capacity.",
                    ZLinkRetryAdvice.RetryAfterBackoff
                );
            case ZLinkOneWaySubmitStatus.TargetNotFound:
                throw new ZLinkFrameworkException(
                    targetNotFoundKind,
                    $"{operationName} failed because the target was not found."
                );
            case ZLinkOneWaySubmitStatus.RouteNotConnected:
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"{operationName} failed because the target route is not connected.",
                    ZLinkRetryAdvice.RetryAfterBackoff
                );
            case ZLinkOneWaySubmitStatus.Shutdown:
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ShuttingDown,
                    $"{operationName} failed because the runtime is shutting down."
                );
            default:
                throw new InvalidOperationException(
                    $"{operationName} returned unknown one-way submit status '{result.Status}'."
                );
        }
    }
}

internal static class ZLinkBindingSubmissionOutcome
{
    internal static bool RequiresAdmission(
        SubmitResult result,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        switch (result)
        {
            case SubmitResult.Ok:
                requestAdmission?.Complete();
                return false;
            case SubmitResult.Backpressured:
                return true;
            default:
                return false;
        }
    }
}

internal static class ZLinkMeshCallSupport
{
    public static bool TryMapSubmitFailure(
        ZLinkFrameworkException failure,
        out ZLinkOneWaySubmitResult result
    )
    {
        ZLinkOneWaySubmitStatus? status = failure.Kind switch
        {
            ZLinkFrameworkErrorKind.NotFound => ZLinkOneWaySubmitStatus.TargetNotFound,
            ZLinkFrameworkErrorKind.Unavailable => ZLinkOneWaySubmitStatus.RouteNotConnected,
            ZLinkFrameworkErrorKind.ShuttingDown => ZLinkOneWaySubmitStatus.Shutdown,
            _ => null,
        };
        result = status is { } mapped ? new ZLinkOneWaySubmitResult(mapped) : default;
        return status is not null;
    }
}
