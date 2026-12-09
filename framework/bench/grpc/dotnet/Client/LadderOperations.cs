#if ZLINK_DOTNET_LADDER_L7
using System.Diagnostics;
using Systems.Zlink;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace WithGrpcBench.Client;

// Adapts the L5 raw binding futures to the Framework mesh terminal table.
internal sealed class LadderOperations : IAsyncDisposable
{
    private readonly ZLinkStateLane lane;
    private readonly ZLinkMeshCompletionTable completions = new();
    private readonly ZLinkDeadlineIndex<PendingRequest> deadlines = new(
        (long)Math.Ceiling(Stopwatch.Frequency * ZLinkRequestDeadlineIndex.DefaultRotation.TotalSeconds)
    );
    private readonly ZLinkRuntimeErrorSink failures = new();
    private readonly ITimer timer;
    private ulong nextSendId;
    private bool stopped;

    internal LadderOperations(ZLinkStateLane lane)
    {
        this.lane = lane;
        timer = TimeProvider.System.CreateTimer(
            static owner => ((LadderOperations)owner!).OnTimer(),
            this, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan
        );
    }

    internal (RequestSubmission Submission, Task<IReadOnlyList<Message>> Reply) SubmitRequest(
        ulong replyRoute,
        TimeSpan timeout,
        RawBenchSocket socket,
        Message header,
        Message body,
        CancellationToken cancellationToken
    )
    {
        var id = new MeshOperationId(1, replyRoute);
        var deadline = Stopwatch.GetTimestamp() + (long)Math.Ceiling(timeout.TotalSeconds * Stopwatch.Frequency);
        var pending = new PendingRequest(id, deadline);
        var reply = pending.Completion;
        return AwaitStateLane(lane.RunAsync(() =>
        {
            var previousVisit = deadlines.NextVisit;
            if (!completions.Register(id, pending.Complete))
                throw new InvalidOperationException("The request reply route is invalid.");
            deadlines.Register(pending, Stopwatch.GetTimestamp());
            try
            {
                if (deadlines.NextVisit < previousVisit)
                    ScheduleVisit();
                var submission = socket.SubmitRequest(header, body, cancellationToken);
                _ = ObserveReplyAsync(pending, submission.Reply);
                return (submission, reply);
            }
            catch
            {
                completions.TryCancel(id);
                deadlines.RollbackRegistration(pending, previousVisit);
                throw;
            }
        }));
    }

    internal async ValueTask SubmitSendAsync(
        RawBenchSocket socket,
        Message header,
        Message body,
        CancellationToken cancellationToken
    )
    {
        var completion = await lane.RunAsync<ValueTask>(() =>
        {
            var submission = socket.Send().Message(header).Message(body).Async(cancellationToken);
            if (submission.Result == SubmitResult.Backpressured)
            {
                var pending = completions.RegisterSend(new MeshOperationId(1, ++nextSendId));
                pending.Observe(submission.Admitted);
                return pending.Completion;
            }
            if (submission.Result != SubmitResult.Ok)
                throw new InvalidOperationException($"Raw send submit returned {submission.Result}.");
            return ValueTask.CompletedTask;
        }).ConfigureAwait(false);
        await completion.ConfigureAwait(false);
    }

    private async Task ObserveReplyAsync(PendingRequest pending, Task<IReadOnlyList<Message>> reply)
    {
        IReadOnlyList<Message> parts;
        try
        {
            parts = await reply.ConfigureAwait(false);
        }
        catch (Exception error)
        {
            pending.BindingFailure = error;
            completions.Complete(
                MeshReceiveRecord.CompletionFailure(pending.Id, RequestResult.InternalError), []
            );
            return;
        }

        completions.Complete(
            MeshReceiveRecord.CompletionFailure(pending.Id, RequestResult.Ok), parts
        );
    }

    private void OnTimer() =>
        ZLinkUnawaitedSubmit.Observe(lane.RunAsync(VisitDeadlines), "ladder-request-deadlines", failures);

    private void VisitDeadlines()
    {
        if (stopped)
            return;
        var now = Stopwatch.GetTimestamp();
        deadlines.Visit(
            now,
            (pending, timestamp) =>
            {
                if (pending.IsTerminal)
                    return false;
                if (pending.AbsoluteDeadline > timestamp)
                    return true;
                completions.Complete(
                    MeshReceiveRecord.CompletionFailure(pending.Id, RequestResult.TimedOut), []
                );
                return false;
            },
            () => Stopwatch.GetElapsedTime(now).TotalMilliseconds
                >= ZLinkReceiveBatchBudget.MaximumMilliseconds
        );
        ScheduleVisit();
    }

    private void ScheduleVisit()
    {
        if (deadlines.NextVisit == long.MaxValue)
            return;
        var remaining = Stopwatch.GetElapsedTime(Stopwatch.GetTimestamp(), deadlines.NextVisit);
        timer.Change(
            remaining <= TimeSpan.Zero ? TimeSpan.Zero : remaining, Timeout.InfiniteTimeSpan
        );
    }

    public async ValueTask DisposeAsync()
    {
        await lane.RunAsync(() =>
        {
            stopped = true;
            completions.FailAll(RequestResult.Terminated);
        }).ConfigureAwait(false);
        await timer.DisposeAsync().ConfigureAwait(false);
        await completions.CompletionDrained.ConfigureAwait(false);
        failures.Dispose();
    }

    private sealed class PendingRequest(MeshOperationId id, long deadline) : IZLinkDeadlineEntry<PendingRequest>
    {
        private int terminal;
        internal MeshOperationId Id { get; } = id;
        public long AbsoluteDeadline { get; } = deadline;
        public PendingRequest? DeadlineNext { get; set; }
        public PendingRequest? DeadlinePrevious { get; set; }
        internal bool IsTerminal => Volatile.Read(ref terminal) != 0;
        private TaskCompletionSource<IReadOnlyList<Message>>? completion = new();
        internal Task<IReadOnlyList<Message>> Completion => completion!.Task;
        internal Exception? BindingFailure { private get; set; }

        internal void Complete(MeshReceiveRecord record, IReadOnlyList<Message> parts)
        {
            var reply = completion!;
            completion = null;
            Volatile.Write(ref terminal, 1);
            switch ((RequestResult)record.TerminalResult)
            {
                case RequestResult.Ok:
                    reply.SetResult(parts);
                    break;
                case RequestResult.InternalError when BindingFailure is OperationCanceledException canceled:
                    reply.SetCanceled(canceled.CancellationToken);
                    break;
                case RequestResult.InternalError:
                    reply.SetException(BindingFailure!);
                    break;
                case RequestResult.TimedOut:
                    reply.SetException(new ZlinkRequestException(ZlinkRequestException.ErrorCode.TimedOut));
                    break;
                default:
                    reply.SetException(new ZlinkRequestException(ZlinkRequestException.ErrorCode.Terminated));
                    break;
            }
        }
    }
}
#endif
