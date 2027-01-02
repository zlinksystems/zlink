using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Configuration;
using Microsoft.Extensions.Logging;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Messaging;

namespace Zlink.Framework.UnitTests;

public sealed partial class ClientServerChannelRuntimeTests
{
    private readonly struct RecordingReplyDecoder(
        Func<IReadOnlyList<Message>, string> decode
    ) : ZLinkClientServerClientRuntime.IReplyDecoder<string>
    {
        public string Decode(IReadOnlyList<Message> replyParts) => decode(replyParts);
    }

    private sealed class RecordingFlowLogger(Action<string> onLog) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        ) => onLog(formatter(state, exception));
    }

    [Fact]
    public async Task BackpressuredSharedSendAccepted_IsTaskBackedForDoubleAwaitBlockingAndAsTask()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        using var draining = new CancellationTokenSource();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );

        var admitted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pending = client.AwaitBackpressuredSharedSendAcceptedAsync(
            admitted.Task,
            "notice",
            CancellationToken.None,
            draining.Token,
            client.ActiveSendDrainEpochTokenForTest,
            "Channel send"
        );

        admitted.SetResult();

        // Double await on the same ValueTask must succeed (Task-backed).
        await pending;
        await pending;

        // Blocking GetAwaiter().GetResult() on the same ValueTask must succeed.
        pending.GetAwaiter().GetResult();

        // AsTask() followed by re-awaiting must succeed.
        var asTask = pending.AsTask();
        await asTask;
        await asTask;
    }

    [Fact]
    public async Task BackpressuredSharedSendAccepted_MapsDrainAndSubmitFailures()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        using var draining = new CancellationTokenSource();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );

        var drainAdmitted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var epochToken = client.ActiveSendDrainEpochTokenForTest;
        using var cancelAdmitted = epochToken.Register(() => drainAdmitted.TrySetCanceled(epochToken));
        var drainPending = client.AwaitBackpressuredSharedSendAcceptedAsync(
            drainAdmitted.Task,
            "notice",
            CancellationToken.None,
            draining.Token,
            epochToken,
            "Channel send"
        );

        draining.Cancel();
        var drainError = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await drainPending
        );
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, drainError.Kind);

        var failedAdmitted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var failedPending = client.AwaitBackpressuredSharedSendAcceptedAsync(
            failedAdmitted.Task,
            "notice",
            CancellationToken.None,
            CancellationToken.None,
            client.ActiveSendDrainEpochTokenForTest,
            "Channel send"
        );
        failedAdmitted.SetException(
            new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected)
        );
        var submitError = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await failedPending
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, submitError.Kind);
    }

    [Fact]
    public async Task BackpressuredRequest_IsTaskBackedForDoubleAwaitBlockingAndAsTask()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        using var draining = new CancellationTokenSource();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );

        var submission = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        var admitted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reply = new TaskCompletionSource<IReadOnlyList<Message>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var request = client.StartBackpressuredRequest<RecordingReplyDecoder, string>(
            admitted.Task,
            reply.Task,
            TimeSpan.FromSeconds(5),
            CancellationToken.None,
            draining.Token,
            submission,
            new RecordingReplyDecoder(static _ => "ok")
        );

        admitted.SetResult();
        reply.SetResult(Array.Empty<Message>());

        // Double-await Admitted and Reply.
        await request.Admitted;
        await request.Admitted;
        Assert.Equal("ok", await request.Reply);
        Assert.Equal("ok", await request.Reply);

        // Blocking GetAwaiter().GetResult().
        request.Admitted.GetAwaiter().GetResult();
        Assert.Equal("ok", request.Reply.GetAwaiter().GetResult());

        // AsTask() followed by re-awaiting.
        var admittedTask = request.Admitted.AsTask();
        await admittedTask;
        await admittedTask;
        var replyTask = request.AsTask();
        Assert.Equal("ok", await replyTask);
        Assert.Equal("ok", await replyTask);

        Assert.Equal(0, client.ActiveDeadlineCount);
        await client.WaitForSentRequestsAsync().WaitAsync(TimeSpan.FromSeconds(2));
    }

    [Fact]
    public async Task BackpressuredRequest_DecodeAndTerminalRunInCallerExecutionContextOffCompletionAndTimerThreads()
    {
        var ambient = new AsyncLocal<string?>();
        using var errors = new ZLinkRuntimeErrorSink();
        var time = new ManualTimeProvider();
        var logged = new System.Collections.Concurrent.ConcurrentQueue<string>();
        var options = new ZLinkDispatchOptionsModel();
        options.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Detailed);
        options.Diagnostics.SetSampleRate(1);
        var flow = new ZLinkMessageFlowTracer(
            options,
            new RecordingFlowLogger(message => logged.Enqueue(message))
        );

        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None),
            flow: flow,
            timeProvider: time
        );

        // 1. Success path: decode + terminal observe caller ExecutionContext (AsyncLocal + ZLinkFlowContext) off the completing thread.
        string? observedDecodeContext = null;
        int observedDecodeThread = -1;
        var submission1 = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        // Intentionally omit RunContinuationsAsynchronously to verify decode/terminal
        // never execute inline on the completing thread.
        var admitted1 = new TaskCompletionSource();
        var reply1 = new TaskCompletionSource<IReadOnlyList<Message>>();
        var terminal1 = new ZLinkChannelRequestTerminalTrace(
            flow,
            ZLinkDispatchErrorSurface.Channel,
            "ping",
            "work"
        );

        using (ZLinkFlowContext.Enter(null, null, true, ZLinkFlowOrigin.Application))
        {
            var decodeFlowId = ZLinkFlowContext.Current!.Value.FlowId;
            ambient.Value = "caller-decode-context";
            var req1 = client.StartBackpressuredRequest<RecordingReplyDecoder, string>(
                admitted1.Task,
                reply1.Task,
                TimeSpan.FromSeconds(5),
                CancellationToken.None,
                CancellationToken.None,
                submission1,
                new RecordingReplyDecoder(_ =>
                {
                    observedDecodeContext = ambient.Value;
                    observedDecodeThread = Environment.CurrentManagedThreadId;
                    return "decoded";
                }),
                terminal1
            );
            ambient.Value = "mutated-outside";

            int completingThreadId = -1;
            var completedOnDedicatedThread = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var thread = new Thread(() =>
            {
                completingThreadId = Environment.CurrentManagedThreadId;
                admitted1.SetResult();
                reply1.SetResult(Array.Empty<Message>());
                completedOnDedicatedThread.SetResult();
            });
            using (ExecutionContext.SuppressFlow())
            {
                thread.Start();
            }
            await completedOnDedicatedThread.Task;
            thread.Join();

            Assert.Equal("decoded", await req1.AsTask().WaitAsync(TimeSpan.FromSeconds(2)));
            Assert.Equal("caller-decode-context", observedDecodeContext);
            Assert.NotEqual(completingThreadId, observedDecodeThread);
            await WaitForFlowConditionAsync(
                () => logged.Any(m => m.Contains(decodeFlowId, StringComparison.Ordinal)),
                TimeSpan.FromSeconds(2)
            );
        }

        // 2. Timeout path: terminal observes caller ZLinkFlowContext off the timer thread.
        var submission2 = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        var admitted2 = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var reply2 = new TaskCompletionSource<IReadOnlyList<Message>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var terminal2 = new ZLinkChannelRequestTerminalTrace(
            flow,
            ZLinkDispatchErrorSurface.Channel,
            "ping-timeout",
            "work"
        );

        using (ZLinkFlowContext.Enter(null, null, true, ZLinkFlowOrigin.Application))
        {
            var timeoutFlowId = ZLinkFlowContext.Current!.Value.FlowId;
            var req2 = client.StartBackpressuredRequest<RecordingReplyDecoder, string>(
                admitted2.Task,
                reply2.Task,
                TimeSpan.FromMilliseconds(50),
                CancellationToken.None,
                CancellationToken.None,
                submission2,
                new RecordingReplyDecoder(static _ => "never"),
                terminal2
            );

            var timerThread = new Thread(() => time.Advance(TimeSpan.FromMilliseconds(100)));
            using (ExecutionContext.SuppressFlow())
            {
                timerThread.Start();
            }
            timerThread.Join();

            var timeoutError = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                req2.AsTask().WaitAsync(TimeSpan.FromSeconds(2))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, timeoutError.Kind);
            await WaitForFlowConditionAsync(
                () => logged.Any(m => m.Contains(timeoutFlowId, StringComparison.Ordinal)),
                TimeSpan.FromSeconds(2)
            );
        }
        Assert.Equal(0, client.ActiveDeadlineCount);
        await client.WaitForSentRequestsAsync().WaitAsync(TimeSpan.FromSeconds(2));
    }

    [Fact]
    public async Task BackpressuredRequest_Races_CompleteOnceWithZeroLeakedState()
    {
        // Pair 1: Cancel vs Reply
        {
            using var errors = new ZLinkRuntimeErrorSink();
            using var caller = new CancellationTokenSource();
            await using var backendContext =
                new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
            await using var client = new ZLinkClientServerClientRuntime(
                "work",
                backendContext,
                new ZLinkSocketConfig(),
                CancellationToken.None,
                errors,
                new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
            );
            var submission = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
                caller.Token
            );
            var admitted = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var reply = new TaskCompletionSource<IReadOnlyList<Message>>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var decodeCount = 0;
            var req = client.StartBackpressuredRequest<RecordingReplyDecoder, string>(
                admitted.Task,
                reply.Task,
                TimeSpan.FromSeconds(5),
                caller.Token,
                CancellationToken.None,
                submission,
                new RecordingReplyDecoder(_ =>
                {
                    Interlocked.Increment(ref decodeCount);
                    return "ok";
                })
            );

            admitted.SetResult();
            await req.Admitted.AsTask().WaitAsync(TimeSpan.FromSeconds(2));

            using var barrier = new Barrier(2);
            var t1 = Task.Run(() =>
            {
                barrier.SignalAndWait();
                caller.Cancel();
            });
            var t2 = Task.Run(() =>
            {
                barrier.SignalAndWait();
                reply.TrySetResult(Array.Empty<Message>());
            });
            await Task.WhenAll(t1, t2);

            try
            {
                var value = await req.AsTask().WaitAsync(TimeSpan.FromSeconds(2));
                Assert.Equal("ok", value);
                Assert.Equal(1, decodeCount);
            }
            catch (OperationCanceledException)
            {
                Assert.Equal(0, decodeCount);
            }

            Assert.Equal(0, client.ActiveDeadlineCount);
            await client.WaitForSentRequestsAsync().WaitAsync(TimeSpan.FromSeconds(2));
        }

        // Pair 2: Deadline vs Late Reply (late reply Message must be disposed)
        {
            using var errors = new ZLinkRuntimeErrorSink();
            var time = new ManualTimeProvider();
            await using var backendContext =
                new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
            await using var client = new ZLinkClientServerClientRuntime(
                "work",
                backendContext,
                new ZLinkSocketConfig(),
                CancellationToken.None,
                errors,
                new ZLinkRuntimeTaskRunner(errors, CancellationToken.None),
                timeProvider: time
            );
            var submission = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
                CancellationToken.None
            );
            var admitted = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var reply = new TaskCompletionSource<IReadOnlyList<Message>>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var req = client.StartBackpressuredRequest<RecordingReplyDecoder, string>(
                admitted.Task,
                reply.Task,
                TimeSpan.FromMilliseconds(50),
                CancellationToken.None,
                CancellationToken.None,
                submission,
                new RecordingReplyDecoder(static _ => "ok")
            );

            time.Advance(TimeSpan.FromMilliseconds(100));
            var err = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                req.AsTask().WaitAsync(TimeSpan.FromSeconds(2))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, err.Kind);
            var admittedErr = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                req.Admitted.AsTask().WaitAsync(TimeSpan.FromSeconds(2))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, admittedErr.Kind);

            var lateMessage = new Message(4);
            reply.SetResult([lateMessage]);
            await WaitForFlowConditionAsync(
                () => MessageTestAssertions.IsDisposed(lateMessage),
                TimeSpan.FromSeconds(2)
            );
            Assert.True(MessageTestAssertions.IsDisposed(lateMessage));
            Assert.Equal(0, client.ActiveDeadlineCount);
            await client.WaitForSentRequestsAsync().WaitAsync(TimeSpan.FromSeconds(2));
        }

        // Pair 2b: Concurrent Deadline vs Reply race (overlapping via Barrier)
        for (var i = 0; i < 16; i++)
        {
            using var errors = new ZLinkRuntimeErrorSink();
            var time = new ManualTimeProvider();
            await using var backendContext =
                new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
            await using var client = new ZLinkClientServerClientRuntime(
                "work",
                backendContext,
                new ZLinkSocketConfig(),
                CancellationToken.None,
                errors,
                new ZLinkRuntimeTaskRunner(errors, CancellationToken.None),
                timeProvider: time
            );
            var submission = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
                CancellationToken.None
            );
            var admitted = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var reply = new TaskCompletionSource<IReadOnlyList<Message>>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var decodeCount = 0;
            var req = client.StartBackpressuredRequest<RecordingReplyDecoder, string>(
                admitted.Task,
                reply.Task,
                TimeSpan.FromMilliseconds(50),
                CancellationToken.None,
                CancellationToken.None,
                submission,
                new RecordingReplyDecoder(parts =>
                {
                    Interlocked.Increment(ref decodeCount);
                    ZLinkMessageParts.DisposeAll(parts);
                    return "ok";
                })
            );
            admitted.SetResult();
            await req.Admitted.AsTask().WaitAsync(TimeSpan.FromSeconds(2));

            var raceMessage = new Message(4);
            using var barrier = new Barrier(2);
            var t1 = Task.Run(() =>
            {
                barrier.SignalAndWait();
                time.Advance(TimeSpan.FromMilliseconds(100));
            });
            var t2 = Task.Run(() =>
            {
                barrier.SignalAndWait();
                reply.SetResult([raceMessage]);
            });
            await Task.WhenAll(t1, t2);

            try
            {
                var value = await req.AsTask().WaitAsync(TimeSpan.FromSeconds(2));
                Assert.Equal("ok", value);
                Assert.Equal(1, decodeCount);
            }
            catch (ZLinkFrameworkException err)
            {
                Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, err.Kind);
                Assert.Equal(0, decodeCount);
            }

            await WaitForFlowConditionAsync(
                () => MessageTestAssertions.IsDisposed(raceMessage),
                TimeSpan.FromSeconds(2)
            );
            Assert.Equal(0, client.ActiveDeadlineCount);
            await client.WaitForSentRequestsAsync().WaitAsync(TimeSpan.FromSeconds(2));
        }

        // Pair 3: Stop vs Admitted
        {
            using var errors = new ZLinkRuntimeErrorSink();
            using var stop = new CancellationTokenSource();
            await using var backendContext =
                new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
            await using var client = new ZLinkClientServerClientRuntime(
                "work",
                backendContext,
                new ZLinkSocketConfig(),
                stop.Token,
                errors,
                new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
            );
            var submission = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
                CancellationToken.None
            );
            var admitted = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var reply = new TaskCompletionSource<IReadOnlyList<Message>>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var req = client.StartBackpressuredRequest<RecordingReplyDecoder, string>(
                admitted.Task,
                reply.Task,
                TimeSpan.FromSeconds(5),
                CancellationToken.None,
                CancellationToken.None,
                submission,
                new RecordingReplyDecoder(static _ => "ok")
            );

            using var barrier = new Barrier(2);
            var t1 = Task.Run(() =>
            {
                barrier.SignalAndWait();
                stop.Cancel();
            });
            var t2 = Task.Run(() =>
            {
                barrier.SignalAndWait();
                admitted.TrySetResult();
            });
            await Task.WhenAll(t1, t2);

            var stopErr = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                req.AsTask().WaitAsync(TimeSpan.FromSeconds(2))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, stopErr.Kind);
            Assert.Equal(0, client.ActiveDeadlineCount);
            await client.WaitForSentRequestsAsync().WaitAsync(TimeSpan.FromSeconds(2));
        }

        // Pair 4: Already-stopped runtime fails immediately without leaking registrations
        {
            using var errors = new ZLinkRuntimeErrorSink();
            using var stop = new CancellationTokenSource();
            stop.Cancel();
            await using var backendContext =
                new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
            await using var client = new ZLinkClientServerClientRuntime(
                "work",
                backendContext,
                new ZLinkSocketConfig(),
                stop.Token,
                errors,
                new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
            );
            var submission = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
                CancellationToken.None
            );
            var admitted = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var reply = new TaskCompletionSource<IReadOnlyList<Message>>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var req = client.StartBackpressuredRequest<RecordingReplyDecoder, string>(
                admitted.Task,
                reply.Task,
                TimeSpan.FromSeconds(5),
                CancellationToken.None,
                CancellationToken.None,
                submission,
                new RecordingReplyDecoder(static _ => "ok")
            );

            var stopErr = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                req.AsTask().WaitAsync(TimeSpan.FromSeconds(2))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, stopErr.Kind);
            var admittedErr = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                req.Admitted.AsTask().WaitAsync(TimeSpan.FromSeconds(2))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, admittedErr.Kind);
            Assert.Equal(0, client.ActiveDeadlineCount);
            await client.WaitForSentRequestsAsync().WaitAsync(TimeSpan.FromSeconds(2));
        }

        // Pair 5: Drain vs Deadline
        {
            using var errors = new ZLinkRuntimeErrorSink();
            using var draining = new CancellationTokenSource();
            var time = new ManualTimeProvider();
            await using var backendContext =
                new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
            await using var client = new ZLinkClientServerClientRuntime(
                "work",
                backendContext,
                new ZLinkSocketConfig(),
                CancellationToken.None,
                errors,
                new ZLinkRuntimeTaskRunner(errors, CancellationToken.None),
                timeProvider: time
            );
            var submission = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
                CancellationToken.None
            );
            var admitted = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var reply = new TaskCompletionSource<IReadOnlyList<Message>>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var cancelOnDrain = submission.Token.Register(() =>
            {
                admitted.TrySetCanceled(submission.Token);
                reply.TrySetCanceled(submission.Token);
            });
            var req = client.StartBackpressuredRequest<RecordingReplyDecoder, string>(
                admitted.Task,
                reply.Task,
                TimeSpan.FromMilliseconds(50),
                CancellationToken.None,
                draining.Token,
                submission,
                new RecordingReplyDecoder(static _ => "ok")
            );

            using var barrier = new Barrier(2);
            var t1 = Task.Run(() =>
            {
                barrier.SignalAndWait();
                draining.Cancel();
            });
            var t2 = Task.Run(() =>
            {
                barrier.SignalAndWait();
                time.Advance(TimeSpan.FromMilliseconds(100));
            });
            await Task.WhenAll(t1, t2);

            var err = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                req.AsTask().WaitAsync(TimeSpan.FromSeconds(2))
            );
            Assert.True(
                err.Kind is ZLinkFrameworkErrorKind.ShuttingDown
                    or ZLinkFrameworkErrorKind.DeadlineExceeded
            );
            Assert.Equal(0, client.ActiveDeadlineCount);
            await client.WaitForSentRequestsAsync().WaitAsync(TimeSpan.FromSeconds(2));
        }
    }

    [Fact]
    public async Task CancelForDrain_IgnoresAlreadyDisposedSubmissionWithoutSkippingRemaining()
    {
        var admitted1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var admitted2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var sub1 = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        var sub2 = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        sub1.SetAdmission(admitted1.Task);
        sub2.SetAdmission(admitted2.Task);
        sub1.BeginDrainCancellation();
        sub2.BeginDrainCancellation();

        // Simulate Fail() -> CleanupOnTerminal() disposing sub1 after CheckOutboundDrainWaiters snapshotted drained[].
        sub1.Dispose();

        var drained = new[] { sub1, sub2 };
        foreach (var sub in drained)
            sub.CancelForDrain();

        Assert.True(sub1.DrainCancellation.IsCompletedSuccessfully);
        Assert.True(sub2.DrainCancellation.IsCompletedSuccessfully);
        Assert.True(sub2.DrainCancellationIssued);
        Assert.True(sub2.Token.IsCancellationRequested);
        sub2.Dispose();
        await Task.CompletedTask;
    }

    [Fact]
    public async Task BackpressuredRequest_ThreadPoolCompletion_DoesNotLeakForeignContextOrRunContinuationInline()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );

        var submission = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        var admitted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        // Default TaskCompletionSource runs continuations inline on the completing ThreadPool thread.
        var reply = new TaskCompletionSource<IReadOnlyList<Message>>();

        string? decodeSeenFlowId = "unset";

        // Start request in default ExecutionContext (no ZLinkFlowContext).
        ZLinkRequest<string> req;
        using (ExecutionContext.SuppressFlow())
        {
            req = client.StartBackpressuredRequest<RecordingReplyDecoder, string>(
                admitted.Task,
                reply.Task,
                TimeSpan.FromSeconds(5),
                CancellationToken.None,
                CancellationToken.None,
                submission,
                new RecordingReplyDecoder(parts =>
                {
                    decodeSeenFlowId = ZLinkFlowContext.Current?.FlowId;
                    ZLinkMessageParts.DisposeAll(parts);
                    return "ok";
                })
            );
        }

        admitted.SetResult();
        await req.Admitted.AsTask().WaitAsync(TimeSpan.FromSeconds(2));

        // Attach a synchronous continuation that waits for reply.SetResult() to return on the completing ThreadPool thread.
        var setResultReturned = new ManualResetEventSlim(false);
        var continuationSawPostReturn = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        req.AsTask()
            .GetAwaiter()
            .UnsafeOnCompleted(() =>
                continuationSawPostReturn.TrySetResult(
                    setResultReturned.Wait(TimeSpan.FromMilliseconds(300))
                )
            );

        // Complete reply on a ThreadPool thread that carries a foreign ZLinkFlowContext.
        await Task.Run(() =>
        {
            using var foreignScope = ZLinkFlowContext.Enter(
                null,
                null,
                true,
                ZLinkFlowOrigin.Application
            );
            reply.SetResult([new Message(1)]);
            setResultReturned.Set();
        });

        Assert.Equal("ok", await req.AsTask().WaitAsync(TimeSpan.FromSeconds(2)));
        Assert.Null(decodeSeenFlowId);
        Assert.True(await continuationSawPostReturn.Task.WaitAsync(TimeSpan.FromSeconds(2)));
        Assert.Equal(0, client.ActiveDeadlineCount);
        await client.WaitForSentRequestsAsync().WaitAsync(TimeSpan.FromSeconds(2));
    }

    [Fact]
    public async Task BackpressuredRequest_ContinuationDoesNotObserveCallerExecutionContextFromTrySetResult()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );

        var submission = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        var admitted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reply = new TaskCompletionSource<IReadOnlyList<Message>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        var callerTag = new AsyncLocal<string?>();
        string? decodeSeenTag = null;
        ZLinkRequest<string> req;
        callerTag.Value = "caller-only-tag";
        try
        {
            req = client.StartBackpressuredRequest<RecordingReplyDecoder, string>(
                admitted.Task,
                reply.Task,
                TimeSpan.FromSeconds(5),
                CancellationToken.None,
                CancellationToken.None,
                submission,
                new RecordingReplyDecoder(parts =>
                {
                    decodeSeenTag = callerTag.Value;
                    ZLinkMessageParts.DisposeAll(parts);
                    return "ok";
                })
            );
        }
        finally
        {
            callerTag.Value = null;
        }

        admitted.SetResult();
        await req.Admitted.AsTask().WaitAsync(TimeSpan.FromSeconds(2));

        // Attach UnsafeOnCompleted outside callerTag so it observes whatever ExecutionContext TrySetResult runs in.
        var continuationSeenTag = new TaskCompletionSource<string?>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using (ExecutionContext.SuppressFlow())
        {
            req.AsTask()
                .GetAwaiter()
                .UnsafeOnCompleted(() => continuationSeenTag.TrySetResult(callerTag.Value));
        }

        reply.SetResult([new Message(1)]);

        Assert.Equal("ok", await req.AsTask().WaitAsync(TimeSpan.FromSeconds(2)));
        Assert.Equal("caller-only-tag", decodeSeenTag);
        Assert.Null(await continuationSeenTag.Task.WaitAsync(TimeSpan.FromSeconds(2)));
        Assert.Equal(0, client.ActiveDeadlineCount);
        await client.WaitForSentRequestsAsync().WaitAsync(TimeSpan.FromSeconds(2));
    }

    [Fact]
    public async Task BackpressuredRequest_CancelRegistrationRace_UnregistersWithoutLeak()
    {
        // 1. Fixed-order interleaving: shutdown runs CleanupOnTerminal between UnsafeRegister and storing _cancelRegistration.
        using (var callerCts = new CancellationTokenSource())
        {
            var unregisteredCount = await RunFixedOrderCancelRegistrationRaceAsync(callerCts.Token);
            Assert.Equal(1, unregisteredCount);
        }

        // 2. Concurrent race between StartBackpressuredRequest(callerCts.Token) and stopCts.Cancel().
        for (var i = 0; i < 32; i++)
        {
            using var errors = new ZLinkRuntimeErrorSink();
            using var stopCts = new CancellationTokenSource();
            using var callerCts = new CancellationTokenSource();
            await using var backendContext =
                new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
            await using var client = new ZLinkClientServerClientRuntime(
                "work",
                backendContext,
                new ZLinkSocketConfig(),
                stopCts.Token,
                errors,
                new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
            );
            var registeredCount = 0;
            var unregisteredCount = 0;
            client.BeforeCancelRegistrationStoreForTest = () =>
                Interlocked.Increment(ref registeredCount);
            client.OnCancelRegistrationUnregisteredForTest = () =>
                Interlocked.Increment(ref unregisteredCount);
            var submission = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
                callerCts.Token
            );
            var admitted = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var reply = new TaskCompletionSource<IReadOnlyList<Message>>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );

            using var barrier = new Barrier(2);
            ZLinkRequest<string> req = default;
            var t1 = Task.Run(() =>
            {
                barrier.SignalAndWait();
                req = client.StartBackpressuredRequest<RecordingReplyDecoder, string>(
                    admitted.Task,
                    reply.Task,
                    TimeSpan.FromSeconds(5),
                    callerCts.Token,
                    CancellationToken.None,
                    submission,
                    new RecordingReplyDecoder(parts =>
                    {
                        ZLinkMessageParts.DisposeAll(parts);
                        return "ok";
                    })
                );
            });
            var t2 = Task.Run(() =>
            {
                barrier.SignalAndWait();
                stopCts.Cancel();
            });
            await Task.WhenAll(t1, t2);
            client.BeforeCancelRegistrationStoreForTest = null;
            client.OnCancelRegistrationUnregisteredForTest = null;

            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await req.AsTask().WaitAsync(TimeSpan.FromSeconds(2))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, error.Kind);
            Assert.Equal(Volatile.Read(ref registeredCount), Volatile.Read(ref unregisteredCount));
            Assert.Equal(0, client.ActiveDeadlineCount);
            await client.WaitForSentRequestsAsync().WaitAsync(TimeSpan.FromSeconds(2));
        }
    }

    private static async Task<int> RunFixedOrderCancelRegistrationRaceAsync(
        CancellationToken callerToken
    )
    {
        using var errors = new ZLinkRuntimeErrorSink();
        using var stopCts = new CancellationTokenSource();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            stopCts.Token,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );
        var submission = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            callerToken
        );
        var admitted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reply = new TaskCompletionSource<IReadOnlyList<Message>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        var unregisteredCount = 0;
        client.OnCancelRegistrationUnregisteredForTest = () =>
            Interlocked.Increment(ref unregisteredCount);
        client.BeforeCancelRegistrationStoreForTest = () => stopCts.Cancel();

        var req = client.StartBackpressuredRequest<RecordingReplyDecoder, string>(
            admitted.Task,
            reply.Task,
            TimeSpan.FromSeconds(5),
            callerToken,
            CancellationToken.None,
            submission,
            new RecordingReplyDecoder(parts =>
            {
                ZLinkMessageParts.DisposeAll(parts);
                return "ok";
            })
        );
        client.BeforeCancelRegistrationStoreForTest = null;
        client.OnCancelRegistrationUnregisteredForTest = null;

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await req.AsTask().WaitAsync(TimeSpan.FromSeconds(2))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, error.Kind);
        Assert.Equal(0, client.ActiveDeadlineCount);
        await client.WaitForSentRequestsAsync().WaitAsync(TimeSpan.FromSeconds(2));
        return Volatile.Read(ref unregisteredCount);
    }

    [Fact]
    public async Task StartBackpressuredRequest_WhenDeadlineLaneClosed_FailsAndCleansUp()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        using var callerCts = new CancellationTokenSource();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );

        // Force ZLinkStateLane.RunAsync inside RegisterExternalAsync to throw ObjectDisposedException synchronously.
        await client.CloseStateLaneForTestAsync();

        var submission = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            callerCts.Token
        );
        var admitted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reply = new TaskCompletionSource<IReadOnlyList<Message>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        var req = client.StartBackpressuredRequest<RecordingReplyDecoder, string>(
            admitted.Task,
            reply.Task,
            TimeSpan.FromSeconds(5),
            callerCts.Token,
            CancellationToken.None,
            submission,
            new RecordingReplyDecoder(parts =>
            {
                ZLinkMessageParts.DisposeAll(parts);
                return "ok";
            })
        );

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await req.AsTask().WaitAsync(TimeSpan.FromSeconds(2))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, error.Kind);
        Assert.Throws<ObjectDisposedException>(() => _ = submission.Token);

        var lateReply = new Message(4);
        reply.SetResult([lateReply]);
        await WaitForFlowConditionAsync(
            () => MessageTestAssertions.IsDisposed(lateReply),
            TimeSpan.FromSeconds(2)
        );
        Assert.True(MessageTestAssertions.IsDisposed(lateReply));

        try
        {
            await client.DisposeAsync();
        }
        catch (Exception err)
            when (err is ObjectDisposedException
                || (err is AggregateException agg && agg.InnerExceptions.All(static inner => inner is ObjectDisposedException)))
        {
            // Expected because the test intentionally closed the internal state lane early.
        }
    }

    private static async Task WaitForFlowConditionAsync(Func<bool> predicate, TimeSpan timeout)
    {
        var deadline = Environment.TickCount64 + (long)timeout.TotalMilliseconds;
        while (!predicate())
        {
            if (Environment.TickCount64 >= deadline)
                throw new TimeoutException("Expected flow log was not observed before timeout.");
            await Task.Delay(5);
        }
    }
}
