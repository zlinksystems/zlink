namespace Zlink.Framework.Runtime.Messaging;

internal static class ZLinkRequestSubmissionOutcome
{
    private const string NotSubmittedDataKey = "Zlink.Framework.Request.DefinitelyNotSubmitted";

    internal static bool WasDefinitelyNotSubmitted(Exception failure) =>
        failure is ZlinkSubmitException || failure.Data.Contains(NotSubmittedDataKey);

    internal static void MarkDefinitelyNotSubmitted(Exception failure) =>
        failure.Data[NotSubmittedDataKey] = true;

    internal static async ValueTask AbortIfNotSubmittedAsync(
        bool targetDispatched,
        Exception failure,
        Func<ValueTask> abort
    )
    {
        if (targetDispatched && !WasDefinitelyNotSubmitted(failure))
            return;
        try
        {
            await abort().ConfigureAwait(false);
        }
        catch
        {
            // Keep the original creation outcome.
        }
    }

    internal static Task<IReadOnlyList<Message>> SubmitAndAwaitReplyAsync(
        RequestSubmitOperation operation,
        TimeSpan timeout,
        CancellationToken cancellationToken = default,
        ZLinkRequestAdmission? requestAdmission = null,
        ZLinkRequestDeadlineIndex? deadlines = null
    )
    {
        if (deadlines is not null)
            return SubmitIndexedAsync(
                operation,
                timeout,
                cancellationToken,
                requestAdmission,
                deadlines
            );
        return SubmitAndAwaitReplyAsync(operation, out _, cancellationToken, requestAdmission);
    }

    private static Task<IReadOnlyList<Message>> SubmitIndexedAsync(
        RequestSubmitOperation operation,
        TimeSpan timeout,
        CancellationToken token,
        ZLinkRequestAdmission? requestAdmission,
        ZLinkRequestDeadlineIndex deadlines
    ) =>
        deadlines.RunAsync(
            timeout,
            token,
            (entry, completion) =>
            {
                var remaining = entry.Remaining;
                if (!entry.IsPending || remaining <= TimeSpan.Zero)
                    return completion;
                var preAdmission = ZLinkPreAdmissionCancellation.Rent(token);
                Task<IReadOnlyList<Message>> reply;
                Task nativeAdmission;
                try
                {
                    reply = SubmitAndAwaitReplyAsync(
                        operation,
                        out nativeAdmission,
                        preAdmission.Token,
                        requestAdmission
                    );
                }
                catch
                {
                    preAdmission.Dispose();
                    throw;
                }
                var backpressured = !nativeAdmission.IsCompleted;
                if (backpressured)
                    preAdmission.ObserveAdmission(nativeAdmission);
                entry.AttachPreAdmission(preAdmission, backpressured);
                return reply;
            }
        );

    internal static Task<IReadOnlyList<Message>> SubmitAndAwaitReplyAsync(
        RequestSubmitOperation operation,
        out Task nativeAdmission,
        CancellationToken cancellationToken = default,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        // Counted before the submit: a request is never out while shutdown sees none waiting.
        // Once admitted, the request counts itself.
        var sentRequests = requestAdmission?.SentRequests;
        sentRequests?.Begin();
        RequestSubmission submission;
        bool requiresAdmission;
        try
        {
            submission = operation.Async(cancellationToken);
            requiresAdmission = ZLinkBindingSubmissionOutcome.RequiresAdmission(
                submission.Result,
                requestAdmission
            );
        }
        finally
        {
            sentRequests?.End();
        }
        if (!requiresAdmission)
        {
            nativeAdmission = Task.CompletedTask;
            return submission.Reply;
        }
        nativeAdmission = submission.Admitted;
        return requestAdmission is null
            ? submission.Reply
            : ObserveAdmissionAsync(submission, requestAdmission);
    }

    private static async Task<IReadOnlyList<Message>> ObserveAdmissionAsync(
        RequestSubmission submission,
        ZLinkRequestAdmission requestAdmission
    )
    {
        IReadOnlyList<Message> reply;
        try
        {
            await submission.Admitted.ConfigureAwait(false);
            requestAdmission.Complete();
        }
        finally
        {
            // Binding reports the same admission failure on Reply. Keep its physical
            // result under the existing request receiver, even after public completion.
            reply = await submission.Reply.ConfigureAwait(false);
        }
        return reply;
    }
}
